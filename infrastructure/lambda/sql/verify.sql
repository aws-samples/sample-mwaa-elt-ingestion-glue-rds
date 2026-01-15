-- Verification queries for database setup

-- Check tables exist
SELECT table_name 
FROM information_schema.tables 
WHERE table_schema = 'public' 
AND table_type = 'BASE TABLE'
ORDER BY table_name;

-- Check admissions table structure
SELECT column_name, data_type 
FROM information_schema.columns 
WHERE table_name = 'admissions'
ORDER BY ordinal_position;

-- Check elt_metadata table structure
SELECT column_name, data_type 
FROM information_schema.columns 
WHERE table_name = 'elt_metadata'
ORDER BY ordinal_position;

-- Check stored procedure exists
SELECT routine_name 
FROM information_schema.routines 
WHERE routine_schema = 'public' 
AND routine_type = 'FUNCTION'
AND routine_name = 'process_admission_data';

-- Check indexes
SELECT indexname 
FROM pg_indexes 
WHERE schemaname = 'public' 
AND tablename IN ('admissions', 'elt_metadata')
ORDER BY indexname;

-- Count records
SELECT COUNT(*) as admissions_count FROM admissions;
SELECT COUNT(*) as elt_metadata_count FROM elt_metadata;
