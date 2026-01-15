-- Healthcare Data Pipeline - PostgreSQL Setup
-- This script creates the necessary tables and stored procedures
-- Commands are separated by: -- COMMAND_SEPARATOR

-- Drop existing objects if they exist
DROP TABLE IF EXISTS admissions CASCADE;

-- COMMAND_SEPARATOR

DROP TABLE IF EXISTS elt_metadata CASCADE;

-- COMMAND_SEPARATOR

DROP FUNCTION IF EXISTS process_admission_data();

-- COMMAND_SEPARATOR

-- ============================================
-- 1. Admissions Table (Raw Data)
-- ============================================
CREATE TABLE admissions (
    admission_id VARCHAR(50) PRIMARY KEY,
    patient_id VARCHAR(50) NOT NULL,
    patient_name VARCHAR(200),
    age INTEGER,
    gender VARCHAR(20),
    admission_date TIMESTAMP NOT NULL,
    discharge_date TIMESTAMP,
    diagnosis_code VARCHAR(20),
    diagnosis_description TEXT,
    department VARCHAR(100),
    attending_physician VARCHAR(200),
    admission_type VARCHAR(50),
    insurance_provider VARCHAR(50),
    total_charges DECIMAL(10, 2),
    length_of_stay_days INTEGER,
    readmission_30_days BOOLEAN DEFAULT FALSE,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- COMMAND_SEPARATOR

-- Indexes for common queries
CREATE INDEX idx_admissions_patient_id ON admissions(patient_id);

-- COMMAND_SEPARATOR

CREATE INDEX idx_admissions_admission_date ON admissions(admission_date);

-- COMMAND_SEPARATOR

CREATE INDEX idx_admissions_department ON admissions(department);

-- COMMAND_SEPARATOR



-- COMMAND_SEPARATOR

-- ============================================
-- 2. ELT Metadata Table (Track Processing)
-- ============================================
CREATE TABLE elt_metadata (
    metadata_id SERIAL PRIMARY KEY,
    batch_id VARCHAR(100) UNIQUE NOT NULL,
    source_file VARCHAR(500) NOT NULL,
    file_size_bytes BIGINT,
    records_processed INTEGER,
    records_inserted INTEGER,
    records_failed INTEGER,
    processing_start_time TIMESTAMP,
    processing_end_time TIMESTAMP,
    processing_duration_seconds INTEGER,
    status VARCHAR(50),
    error_message TEXT,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- COMMAND_SEPARATOR

CREATE INDEX idx_elt_metadata_batch_id ON elt_metadata(batch_id);

-- COMMAND_SEPARATOR

CREATE INDEX idx_elt_metadata_status ON elt_metadata(status);

-- COMMAND_SEPARATOR

-- ============================================
-- 3. Create Schemas for Transformations
-- ============================================
CREATE SCHEMA IF NOT EXISTS staging;

-- COMMAND_SEPARATOR

CREATE SCHEMA IF NOT EXISTS analytics;

-- COMMAND_SEPARATOR

-- ============================================
-- 4. Stored Procedures for ELT Transformations
-- ============================================

-- Transform 1: Data Cleansing and Validation
CREATE OR REPLACE PROCEDURE staging.sp_cleanse_patient_admissions()
LANGUAGE plpgsql
AS $BODY$
BEGIN
    -- Update gender values to standardized format
    UPDATE admissions 
    SET gender = CASE 
        WHEN UPPER(gender) IN ('M', 'MALE') THEN 'Male'
        WHEN UPPER(gender) IN ('F', 'FEMALE') THEN 'Female'
        ELSE gender
    END
    WHERE gender IS NOT NULL;
    
    -- Validate age range (0-120)
    UPDATE admissions 
    SET age = NULL 
    WHERE age < 0 OR age > 120;
    
    -- Validate charges (>= 0)
    UPDATE admissions 
    SET total_charges = 0 
    WHERE total_charges < 0;
    
    -- Remove duplicates based on admission_id (keep latest)
    DELETE FROM admissions a1 
    USING admissions a2 
    WHERE a1.admission_id = a2.admission_id 
    AND a1.created_at < a2.created_at;
    
    RAISE NOTICE 'Data cleansing completed';
END;
$BODY$;

-- COMMAND_SEPARATOR

-- Transform 2: Business Aggregations
CREATE OR REPLACE PROCEDURE analytics.sp_aggregate_admission_metrics()
LANGUAGE plpgsql
AS $BODY$
BEGIN
    -- Create or replace aggregated metrics table
    DROP TABLE IF EXISTS analytics.daily_admission_metrics;
    
    CREATE TABLE analytics.daily_admission_metrics AS
    SELECT 
        DATE(admission_date) as admission_date,
        admission_type,
        department,
        COUNT(*) as total_admissions,
        ROUND(AVG(age)::NUMERIC, 1) as avg_age,
        ROUND(AVG(length_of_stay_days)::NUMERIC, 1) as avg_length_of_stay,
        ROUND(AVG(total_charges)::NUMERIC, 2) as avg_charges,
        COUNT(DISTINCT patient_id) as unique_patients,
        COUNT(DISTINCT attending_physician) as unique_physicians
    FROM admissions
    WHERE admission_date IS NOT NULL
    GROUP BY DATE(admission_date), admission_type, department
    ORDER BY admission_date DESC, total_admissions DESC;
    
    RAISE NOTICE 'Business aggregations completed';
END;
$BODY$;

-- COMMAND_SEPARATOR

-- Legacy function for backward compatibility
CREATE OR REPLACE FUNCTION process_admission_data()
RETURNS TABLE(
    total_admissions BIGINT,
    avg_length_of_stay NUMERIC,
    total_charges NUMERIC,
    readmission_rate NUMERIC
) AS $BODY$
BEGIN
    RETURN QUERY
    SELECT 
        COUNT(*)::BIGINT as total_admissions,
        ROUND(AVG(length_of_stay_days)::NUMERIC, 2) as avg_length_of_stay,
        ROUND(SUM(total_charges)::NUMERIC, 2) as total_charges,
        ROUND((COUNT(*) FILTER (WHERE readmission_30_days = TRUE)::NUMERIC / 
               NULLIF(COUNT(*)::NUMERIC, 0) * 100), 2) as readmission_rate
    FROM admissions;
END;
$BODY$ LANGUAGE plpgsql;

-- COMMAND_SEPARATOR

-- Verification queries
SELECT 'admissions' as table_name, COUNT(*) as row_count FROM admissions
UNION ALL
SELECT 'elt_metadata' as table_name, COUNT(*) as row_count FROM elt_metadata;
