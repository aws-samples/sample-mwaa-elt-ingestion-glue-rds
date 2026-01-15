# Sample Healthcare Data

This folder contains sample patient admission CSV files for testing the ELT pipeline.

## File Format

Each CSV file contains patient admission records with the following columns:

| Column | Type | Description |
|--------|------|-------------|
| admission_id | VARCHAR | Unique admission identifier |
| patient_id | VARCHAR | Unique patient identifier |
| patient_name | VARCHAR | Patient full name |
| age | INTEGER | Patient age in years |
| gender | VARCHAR | Patient gender (Male/Female/Other) |
| admission_date | TIMESTAMP | Date and time of admission |
| discharge_date | TIMESTAMP | Date and time of discharge |
| diagnosis_code | VARCHAR | ICD-10 diagnosis code |
| diagnosis_description | TEXT | Human-readable diagnosis |
| department | VARCHAR | Hospital department |
| attending_physician | VARCHAR | Physician name |
| admission_type | VARCHAR | Emergency/Elective/Urgent |
| insurance_provider | VARCHAR | Insurance company name |
| total_charges | NUMERIC | Total charges for admission |

## Sample Files

### admissions_2024-12-01_10-00.csv
- 15 patient admission records
- Admission time: 2024-12-01 08:30 - 23:00
- Various departments: Cardiology, Pulmonology, Emergency, Surgery, etc.
- Mix of admission types: Emergency, Elective, Urgent

### admissions_2024-12-01_14-00.csv
- 10 patient admission records
- Admission time: 2024-12-01 14:00 - 18:30
- Continuation of daily admissions
- Different patients and diagnoses

## File Naming Convention

Files follow the pattern: `admissions_YYYY-MM-DD_HH-MM.csv`

This ensures:
- Alphabetical sorting matches chronological order
- Easy identification of data time period
- Sequential processing by Airflow

## Uploading to S3

```bash
# Upload single file
aws s3 cp admissions_2024-12-01_10-00.csv \
    s3://your-healthcare-data-bucket/admissions/

# Upload all files
aws s3 cp . s3://your-healthcare-data-bucket/admissions/ \
    --recursive --exclude "*" --include "*.csv"
```

## Data Characteristics

**Diagnoses included**:
- Cardiovascular: Myocardial infarction, Heart failure, Atrial fibrillation
- Respiratory: Pneumonia, COPD
- Surgical: Appendicitis, Gallstones
- Oncology: Lung cancer, Colon cancer
- Neurological: Stroke, Alzheimer's
- Obstetric: Normal delivery, Premature rupture of membranes
- Other: Diabetes, Kidney disease, UTI, etc.

**Departments**:
- Cardiology
- Pulmonology
- Emergency
- Surgery
- Obstetrics
- Endocrinology
- Orthopedics
- Nephrology
- Oncology
- Neurology
- Gastroenterology
- Urology

**Insurance Providers**:
- Blue Cross
- Medicare
- Aetna
- United Healthcare
- Cigna

## Testing Scenarios

### Scenario 1: Sequential Processing
1. Upload `admissions_2024-12-01_10-00.csv`
2. Wait for processing to complete
3. Upload `admissions_2024-12-01_14-00.csv`
4. Verify both files processed in order

### Scenario 2: Batch Upload
1. Upload both files simultaneously
2. Verify they are processed sequentially (not in parallel)
3. Check audit logs for processing order

### Scenario 3: Data Quality
1. Upload files with intentional data issues
2. Verify cleansing procedure handles them correctly
3. Check audit logs for any errors

## Creating Additional Test Files

To create more test files, follow this pattern:

```csv
admission_id,patient_id,patient_name,age,gender,admission_date,discharge_date,diagnosis_code,diagnosis_description,department,attending_physician,admission_type,insurance_provider,total_charges
ADM026,PT1026,Test Patient,45,Male,2024-12-02 10:00:00,2024-12-03 10:00:00,I21.0,Test Diagnosis,Cardiology,Dr. Test,Emergency,Blue Cross,10000.00
```

Ensure:
- Unique admission_id for each record
- Valid timestamp format: YYYY-MM-DD HH:MM:SS
- Filename follows convention: admissions_YYYY-MM-DD_HH-MM.csv
