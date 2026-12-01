CREATE DATABASE IF NOT EXISTS olap;

-- Batch reporting target. Airflow rebuilds this mart directly from Oracle and PostgreSQL.
CREATE TABLE IF NOT EXISTS olap.mart_patient_telemetry_daily
(
    patient_id          UInt64,
    patient_identity_id String,
    first_name          String,
    last_name           String,
    prosthesis_id       UInt64,
    prosthesis_model    String,
    serial_number       String,
    date_id             UInt32,
    measurement_date    Date,
    sensor_id           UInt8,
    sensor_type         LowCardinality(String),
    unit                LowCardinality(String),
    measurement_count   UInt64,
    avg_value           Float64,
    min_value           Float64,
    max_value           Float64
)
ENGINE = MergeTree
ORDER BY (patient_id, measurement_date, prosthesis_id, sensor_id);
