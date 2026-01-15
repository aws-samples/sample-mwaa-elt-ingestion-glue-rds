# Database Setup Lambda Function

This Lambda function runs inside the VPC to setup and verify the RDS PostgreSQL database.

## Structure

```
lambda/
├── setup-database.py      # Main Lambda handler
├── requirements.txt       # Python dependencies (psycopg2-binary)
└── sql/
    ├── setup.sql         # Database schema creation
    └── verify.sql        # Verification queries (reference only)
```

## Actions

### Setup (`action: "setup"`)
- Loads `sql/setup.sql`
- Creates tables: `admissions`, `elt_metadata`
- Creates indexes for performance
- Creates stored procedure: `process_admission_data()`
- Returns verification results

### Verify (`action: "verify"`)
- Checks tables exist
- Verifies column structure
- Checks indexes
- Verifies stored procedure exists
- Returns detailed status

## Usage

### Via Makefile
```bash
make setup-db    # Setup database
make verify-db   # Verify setup
```

### Via AWS CLI
```bash
# Setup
aws lambda invoke \
  --function-name <function-name> \
  --payload '{"action":"setup"}' \
  response.json

# Verify
aws lambda invoke \
  --function-name <function-name> \
  --payload '{"action":"verify"}' \
  response.json
```

## SQL Files

### setup.sql
Contains all DDL statements:
- DROP existing objects (idempotent)
- CREATE TABLE statements
- CREATE INDEX statements
- CREATE FUNCTION for stored procedure
- Verification query

### verify.sql
Reference queries used by the Python code for verification:
- Table existence checks
- Column structure queries
- Index checks
- Function existence checks
- Record counts

## Environment Variables

Required environment variables (set by CDK):
- `DB_HOST` - RDS endpoint hostname
- `DB_NAME` - Database name (healthcare_db)
- `DB_SECRET_NAME` - Secrets Manager secret name
- `AWS_REGION` - AWS region

## Dependencies

- `psycopg2-binary` - PostgreSQL adapter
- `boto3` - AWS SDK (included in Lambda runtime)

## Deployment

The Lambda function is deployed with:
1. Lambda layer containing psycopg2
2. VPC configuration (private subnet)
3. Security group allowing RDS access
4. IAM role with Secrets Manager read permission

Built and deployed via:
```bash
make install  # Builds Lambda layer
make deploy   # Deploys infrastructure
```
