-- Rename keyword-like vehicle year column to model_year.
DO $$
BEGIN
    IF EXISTS (
        SELECT 1
        FROM information_schema.columns
        WHERE table_schema = 'ingestion'
          AND table_name = 'raw_vehicles'
          AND column_name = 'year'
    ) THEN
        ALTER TABLE ingestion.raw_vehicles RENAME COLUMN year TO model_year;
    END IF;
END;
$$;
