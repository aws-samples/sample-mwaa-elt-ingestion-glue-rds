.PHONY: help install deploy setup-db verify-db test status outputs get-db-connection clean destroy

# Variables
STACK_NAME ?= mwaa-env-4
AWS_REGION ?= eu-west-1
AWS_ACCOUNT ?= $(shell aws sts get-caller-identity --region $(AWS_REGION) --query Account --output text)

# Export AWS_REGION so all AWS CLI commands use it
export AWS_REGION

# Colors for output
BLUE := \033[0;34m
GREEN := \033[0;32m
YELLOW := \033[0;33m
RED := \033[0;31m
NC := \033[0m # No Color

help: ## Show this help message
	@echo "$(BLUE)Healthcare Data Pipeline - AWS MWAA$(NC)"
	@echo ""
	@echo "$(GREEN)Available commands:$(NC)"
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "}; {printf "  $(YELLOW)%-15s$(NC) %s\n", $$1, $$2}'
	@echo ""
	@echo "$(GREEN)Quick Start:$(NC)"
	@echo "  1. make install         - Install dependencies"
	@echo "  2. make deploy          - Deploy infrastructure (includes DAGs)"
	@echo "  3. make setup-db        - Setup database schema"
	@echo "  4. make get-db-connection - Get RDS connection details for MWAA"
	@echo "  5. make verify-db       - Verify database setup"
	@echo "  6. make test            - Test the pipeline"

install: ## Install dependencies and build Lambda layer
	@echo "$(BLUE)Installing dependencies...$(NC)"
	@command -v node >/dev/null 2>&1 || { echo "$(RED)Error: Node.js is not installed$(NC)"; exit 1; }
	@command -v npm >/dev/null 2>&1 || { echo "$(RED)Error: npm is not installed$(NC)"; exit 1; }
	@command -v aws >/dev/null 2>&1 || { echo "$(RED)Error: AWS CLI is not installed$(NC)"; exit 1; }
	@command -v python3 >/dev/null 2>&1 || { echo "$(RED)Error: Python 3 is not installed$(NC)"; exit 1; }
	@command -v pip3 >/dev/null 2>&1 || { echo "$(RED)Error: pip3 is not installed$(NC)"; exit 1; }
	@echo "$(GREEN)✓ Prerequisites check passed$(NC)"
	@echo "$(BLUE)Installing infrastructure dependencies...$(NC)"
	cd infrastructure && npm install
	@echo "$(BLUE)Building Lambda layer with psycopg2...$(NC)"
	cd infrastructure && bash scripts/build-lambda-layer.sh
	@echo "$(GREEN)✓ Dependencies installed successfully$(NC)"

deploy: ## Deploy infrastructure (VPC, MWAA, RDS, Lambda, S3)
	@echo "$(BLUE)Deploying infrastructure...$(NC)"
	@echo "$(YELLOW)This will take 20-30 minutes (MWAA creation is slow)$(NC)"
	cd infrastructure && npx cdk bootstrap aws://$(AWS_ACCOUNT)/$(AWS_REGION) || true
	cd infrastructure && npx cdk deploy --require-approval never
	@echo "$(GREEN)✓ Infrastructure deployed successfully$(NC)"
	@echo ""
	@echo "$(GREEN)Next steps:$(NC)"
	@echo "  1. make setup-db     - Setup database schema"
	@echo "  2. Wait 5-10 minutes for MWAA to install requirements"
	@echo "  3. make test         - Test the pipeline"
	@echo ""
	@echo "$(YELLOW)Note: DAGs and requirements.txt are automatically deployed$(NC)"

setup-db: ## Setup database schema via Lambda (runs in VPC)
	@echo "$(BLUE)Setting up database schema...$(NC)"
	@echo "$(YELLOW)Invoking Lambda function to setup database (runs in VPC)...$(NC)"
	@LAMBDA_NAME=$$(aws cloudformation describe-stacks \
		--region $(AWS_REGION) \
		--stack-name $(STACK_NAME) \
		--query 'Stacks[0].Outputs[?OutputKey==`DatabaseSetupLambdaName`].OutputValue' \
		--output text 2>/dev/null); \
	if [ -z "$$LAMBDA_NAME" ]; then \
		echo "$(RED)Error: Could not find DatabaseSetupLambdaName output$(NC)"; \
		echo "$(YELLOW)Make sure the stack is deployed: make deploy$(NC)"; \
		exit 1; \
	fi; \
	echo "$(YELLOW)Lambda function: $$LAMBDA_NAME$(NC)"; \
	aws lambda invoke \
		--region $(AWS_REGION) \
		--function-name $$LAMBDA_NAME \
		--payload '{"action":"setup"}' \
		--cli-binary-format raw-in-base64-out \
		/tmp/db-setup-response.json > /dev/null; \
	echo ""; \
	jq -r '.body | fromjson | "\(.message)\n\nVerification:\n  Status: \(.verification.status)\n  Tables: \(.verification.tables | join(", "))\n  Indexes: \(.verification.indexes_count)\n  Stored Procedures: \(.verification.stored_procedures | join(", "))"' /tmp/db-setup-response.json; \
	echo ""; \
	rm /tmp/db-setup-response.json
	@echo "$(GREEN)✓ Database schema created successfully$(NC)"

verify-db: ## Verify database setup via Lambda (runs in VPC)
	@echo "$(BLUE)Verifying database setup...$(NC)"
	@LAMBDA_NAME=$$(aws cloudformation describe-stacks \
		--region $(AWS_REGION) \
		--stack-name $(STACK_NAME) \
		--query 'Stacks[0].Outputs[?OutputKey==`DatabaseSetupLambdaName`].OutputValue' \
		--output text 2>/dev/null); \
	if [ -z "$$LAMBDA_NAME" ]; then \
		echo "$(RED)Error: Could not find DatabaseSetupLambdaName output$(NC)"; \
		echo "$(YELLOW)Make sure the stack is deployed: make deploy$(NC)"; \
		exit 1; \
	fi; \
	echo "$(YELLOW)Lambda function: $$LAMBDA_NAME$(NC)"; \
	aws lambda invoke \
		--region $(AWS_REGION) \
		--function-name $$LAMBDA_NAME \
		--payload '{"action":"verify"}' \
		--cli-binary-format raw-in-base64-out \
		/tmp/db-verify-response.json > /dev/null; \
	echo ""; \
	if ! jq -e '.body' /tmp/db-verify-response.json > /dev/null 2>&1; then \
		echo "$(RED)Error: Invalid JSON response$(NC)"; \
		echo "$(YELLOW)Raw response:$(NC)"; \
		cat /tmp/db-verify-response.json; \
		rm /tmp/db-verify-response.json; \
		exit 1; \
	fi; \
	jq -r '.body | fromjson | "Status: \(.verification.status)\n\nTables (\(.verification.tables_count)):\n  - \(.verification.tables | join("\n  - "))\n\nStored Procedures:\n  - \(.verification.stored_procedures | join("\n  - "))\n\nIndexes (\(.verification.indexes_count)):\n  - \(.verification.indexes | join("\n  - "))\n\nRecord Counts:\n  - Admissions: \(.verification.admissions_record_count)\n  - ELT Metadata: \(.verification.elt_metadata_record_count)"' /tmp/db-verify-response.json; \
	echo ""; \
	rm /tmp/db-verify-response.json

test: ## Test the pipeline by uploading a sample file
	@echo "$(BLUE)Testing pipeline with sample data...$(NC)"
	@DATA_BUCKET=$$(aws cloudformation describe-stacks \
		--region $(AWS_REGION) \
		--stack-name $(STACK_NAME) \
		--query 'Stacks[0].Outputs[?OutputKey==`DataBucketName`].OutputValue' \
		--output text); \
	echo "$(YELLOW)Data bucket: $$DATA_BUCKET$(NC)"; \
	echo "$(BLUE)Removing existing test file if present...$(NC)"; \
	aws s3 rm s3://$$DATA_BUCKET/admissions/admissions_2024-12-01_10-00.csv --region $(AWS_REGION) 2>/dev/null || true; \
	echo "$(BLUE)Uploading sample file...$(NC)"; \
	aws s3 cp infrastructure/airflow_dags/sample_data/admissions_2024-12-01_10-00.csv s3://$$DATA_BUCKET/admissions/ --region $(AWS_REGION)
	@echo "$(GREEN)✓ Sample file uploaded$(NC)"
	@echo "$(YELLOW)Check MWAA UI for DAG run$(NC)"

status: ## Check if stack is deployed
	@echo "$(BLUE)Checking stack status...$(NC)"
	@aws cloudformation describe-stacks \
		--region $(AWS_REGION) \
		--stack-name $(STACK_NAME) \
		--query 'Stacks[0].StackStatus' \
		--output text 2>/dev/null || echo "$(YELLOW)Stack not found - run 'make deploy' first$(NC)"

outputs: ## Show stack outputs (bucket names, endpoints, URLs)
	@echo "$(BLUE)Stack Outputs:$(NC)"
	@aws cloudformation describe-stacks \
		--region $(AWS_REGION) \
		--stack-name $(STACK_NAME) \
		--query 'Stacks[0].Outputs[*].[OutputKey,OutputValue]' \
		--output table 2>/dev/null || echo "$(YELLOW)Stack not found - run 'make deploy' first$(NC)"

get-db-connection: ## Get database connection details for MWAA configuration
	@echo "$(BLUE)Database Connection Details for MWAA Configuration:$(NC)"
	@echo ""
	@echo "$(YELLOW)You need to manually configure this connection in MWAA UI$(NC)"
	@echo ""
	@DB_ENDPOINT=$$(aws cloudformation describe-stacks \
		--region $(AWS_REGION) \
		--stack-name $(STACK_NAME) \
		--query 'Stacks[0].Outputs[?OutputKey==`DatabaseEndpoint`].OutputValue' \
		--output text 2>/dev/null); \
	DB_SECRET_ARN=$$(aws cloudformation describe-stacks \
		--region $(AWS_REGION) \
		--stack-name $(STACK_NAME) \
		--query 'Stacks[0].Outputs[?OutputKey==`DatabaseSecretArn`].OutputValue' \
		--output text 2>/dev/null); \
	MWAA_URL=$$(aws cloudformation describe-stacks \
		--region $(AWS_REGION) \
		--stack-name $(STACK_NAME) \
		--query 'Stacks[0].Outputs[?OutputKey==`MWAAWebserverUrl`].OutputValue' \
		--output text 2>/dev/null); \
	if [ -z "$$DB_ENDPOINT" ] || [ -z "$$DB_SECRET_ARN" ]; then \
		echo "$(RED)Error: Could not find database outputs$(NC)"; \
		echo "$(YELLOW)Make sure the stack is deployed: make deploy$(NC)"; \
		exit 1; \
	fi; \
	DB_PASSWORD=$$(aws secretsmanager get-secret-value \
		--region $(AWS_REGION) \
		--secret-id "$$DB_SECRET_ARN" \
		--query 'SecretString' \
		--output text | jq -r '.password' 2>/dev/null); \
	echo "$(GREEN)Connection Details:$(NC)"; \
	echo "  Connection ID: $(YELLOW)postgres_rds$(NC)"; \
	echo "  Connection Type: $(YELLOW)Postgres$(NC)"; \
	echo "  Host: $(YELLOW)$$DB_ENDPOINT$(NC)"; \
	echo "  Schema: $(YELLOW)healthcare_db$(NC)"; \
	echo "  Login: $(YELLOW)postgres$(NC)"; \
	echo "  Password: $(YELLOW)$$DB_PASSWORD$(NC)"; \
	echo "  Port: $(YELLOW)5432$(NC)"; \
	echo ""; \
	echo "$(GREEN)Manual Configuration Steps:$(NC)"; \
	echo "  1. Open MWAA UI: $$MWAA_URL"; \
	echo "  2. Go to Admin > Connections"; \
	echo "  3. Click '+' to add new connection"; \
	echo "  4. Fill in the details above"; \
	echo "  5. Test the connection"; \
	echo "  6. Save the connection"; \
	echo ""; \
	echo "$(YELLOW)Note: The connection ID 'postgres_rds' is used by the DAG$(NC)"

clean: ## Clean data bucket (remove all CSV files)
	@echo "$(BLUE)Cleaning data bucket...$(NC)"
	@DATA_BUCKET=$$(aws cloudformation describe-stacks \
		--region $(AWS_REGION) \
		--stack-name $(STACK_NAME) \
		--query 'Stacks[0].Outputs[?OutputKey==`DataBucketName`].OutputValue' \
		--output text 2>/dev/null); \
	if [ -z "$$DATA_BUCKET" ]; then \
		echo "$(RED)Error: Could not find DataBucketName output$(NC)"; \
		exit 1; \
	fi; \
	echo "$(YELLOW)Data bucket: $$DATA_BUCKET$(NC)"; \
	aws s3 rm s3://$$DATA_BUCKET/admissions/ --recursive --region $(AWS_REGION); \
	echo "$(GREEN)✓ Data bucket cleaned$(NC)"

destroy: ## Destroy all infrastructure (WARNING: deletes everything)
	@echo "$(RED)WARNING: This will destroy all infrastructure and data$(NC)"
	@read -p "Type 'yes' to confirm: " -r; \
	echo; \
	if [[ $$REPLY == "yes" ]]; then \
		echo "$(BLUE)Destroying infrastructure...$(NC)"; \
		cd infrastructure && npx cdk destroy --force; \
		echo "$(GREEN)✓ Infrastructure destroyed$(NC)"; \
	else \
		echo "$(YELLOW)Cancelled$(NC)"; \
	fi
