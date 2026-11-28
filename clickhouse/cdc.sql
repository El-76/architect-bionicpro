-- CDC path: Debezium -> Kafka -> KafkaEngine -> CDC state tables.
-- The existing Airflow ETL and mart_patient_telemetry_daily remain untouched.

CREATE TABLE IF NOT EXISTS olap.kafka_crm_patients
(
    message String
)
ENGINE = Kafka
SETTINGS
    kafka_broker_list = 'kafka:9092',
    kafka_topic_list = 'crm.CRM.PATIENTS',
    kafka_group_name = 'clickhouse-crm-patients',
    kafka_format = 'JSONAsString',
    kafka_num_consumers = 1;

CREATE TABLE IF NOT EXISTS olap.kafka_crm_prostheses
(
    message String
)
ENGINE = Kafka
SETTINGS
    kafka_broker_list = 'kafka:9092',
    kafka_topic_list = 'crm.CRM.PROSTHESES',
    kafka_group_name = 'clickhouse-crm-prostheses',
    kafka_format = 'JSONAsString',
    kafka_num_consumers = 1;

CREATE TABLE IF NOT EXISTS olap.kafka_telemetry_measurements
(
    message String
)
ENGINE = Kafka
SETTINGS
    kafka_broker_list = 'kafka:9092',
    kafka_topic_list = 'telemetry.public.sensor_measurements',
    kafka_group_name = 'clickhouse-telemetry-measurements',
    kafka_format = 'JSONAsString',
    kafka_num_consumers = 1;

CREATE TABLE IF NOT EXISTS olap.cdc_patients
(
    patient_id UInt64,
    patient_identity_id String,
    first_name String,
    last_name String,
    version UInt64,
    is_deleted UInt8
)
ENGINE = ReplacingMergeTree(version, is_deleted)
ORDER BY patient_id;

CREATE TABLE IF NOT EXISTS olap.cdc_prostheses
(
    prosthesis_id UInt64,
    patient_id UInt64,
    model String,
    serial_number String,
    version UInt64,
    is_deleted UInt8
)
ENGINE = ReplacingMergeTree(version, is_deleted)
ORDER BY prosthesis_id;

CREATE TABLE IF NOT EXISTS olap.cdc_sensor_measurements
(
    measurement_id UInt64,
    prosthesis_id UInt64,
    sensor_type LowCardinality(String),
    measured_at DateTime64(6, 'UTC'),
    value Float64,
    unit LowCardinality(String),
    version UInt64,
    is_deleted UInt8
)
ENGINE = ReplacingMergeTree(version, is_deleted)
ORDER BY measurement_id;

CREATE MATERIALIZED VIEW IF NOT EXISTS olap.mv_kafka_crm_patients
TO olap.cdc_patients
AS
WITH
    JSONExtractRaw(message, 'payload', 'after') AS after_data,
    JSONExtractRaw(message, 'payload', 'before') AS before_data,
    JSONExtractString(message, 'payload', 'op') AS op,
    if(op = 'd', before_data, after_data) AS row_data
SELECT
    toUInt64(JSONExtractFloat(row_data, 'PATIENT_ID')) AS patient_id,
    JSONExtractString(row_data, 'PATIENT_IDENTITY_ID') AS patient_identity_id,
    JSONExtractString(row_data, 'FIRST_NAME') AS first_name,
    JSONExtractString(row_data, 'LAST_NAME') AS last_name,
    toUInt64(_offset) AS version,
    toUInt8(op = 'd') AS is_deleted
FROM olap.kafka_crm_patients
WHERE row_data != '' AND row_data != 'null';

CREATE MATERIALIZED VIEW IF NOT EXISTS olap.mv_kafka_crm_prostheses
TO olap.cdc_prostheses
AS
WITH
    JSONExtractRaw(message, 'payload', 'after') AS after_data,
    JSONExtractRaw(message, 'payload', 'before') AS before_data,
    JSONExtractString(message, 'payload', 'op') AS op,
    if(op = 'd', before_data, after_data) AS row_data
SELECT
    JSONExtractUInt(row_data, 'PROSTHESIS_ID') AS prosthesis_id,
    toUInt64(JSONExtractFloat(row_data, 'PATIENT_ID')) AS patient_id,
    JSONExtractString(row_data, 'MODEL') AS model,
    JSONExtractString(row_data, 'SERIAL_NUMBER') AS serial_number,
    toUInt64(_offset) AS version,
    toUInt8(op = 'd') AS is_deleted
FROM olap.kafka_crm_prostheses
WHERE row_data != '' AND row_data != 'null';

CREATE MATERIALIZED VIEW IF NOT EXISTS olap.mv_kafka_telemetry_measurements
TO olap.cdc_sensor_measurements
AS
WITH
    JSONExtractRaw(message, 'payload', 'after') AS after_data,
    JSONExtractRaw(message, 'payload', 'before') AS before_data,
    JSONExtractString(message, 'payload', 'op') AS op,
    if(op = 'd', before_data, after_data) AS row_data
SELECT
    JSONExtractUInt(row_data, 'measurement_id') AS measurement_id,
    JSONExtractUInt(row_data, 'prosthesis_id') AS prosthesis_id,
    JSONExtractString(row_data, 'sensor_type') AS sensor_type,
    coalesce(
        parseDateTime64BestEffortOrNull(JSONExtractString(row_data, 'measured_at'), 6, 'UTC'),
        toDateTime64('1970-01-01 00:00:00', 6, 'UTC')
    ) AS measured_at,
    JSONExtractFloat(row_data, 'value') AS value,
    JSONExtractString(row_data, 'unit') AS unit,
    toUInt64(_offset) AS version,
    toUInt8(op = 'd') AS is_deleted
FROM olap.kafka_telemetry_measurements
WHERE row_data != '' AND row_data != 'null';

-- Refreshable MV recalculates the joined aggregate from the latest CDC state.
-- This is intentional: changes to CRM dimensions must also update already-existing telemetry aggregates.
CREATE TABLE IF NOT EXISTS olap.mart_patient_telemetry_realtime
(
    patient_id UInt64,
    patient_identity_id String,
    first_name String,
    last_name String,
    prosthesis_id UInt64,
    prosthesis_model String,
    serial_number String,
    date_id UInt32,
    measurement_date Date,
    sensor_id UInt8,
    sensor_type LowCardinality(String),
    unit LowCardinality(String),
    measurement_count UInt64,
    avg_value Float64,
    min_value Float64,
    max_value Float64
)
ENGINE = MergeTree
ORDER BY (patient_id, measurement_date, prosthesis_id, sensor_id);

CREATE MATERIALIZED VIEW IF NOT EXISTS olap.mv_patient_telemetry_realtime
REFRESH EVERY 15 SECOND
TO olap.mart_patient_telemetry_realtime
AS
SELECT
    p.patient_id AS patient_id,
    p.patient_identity_id AS patient_identity_id,
    p.first_name AS first_name,
    p.last_name AS last_name,
    pr.prosthesis_id AS prosthesis_id,
    pr.model AS prosthesis_model,
    pr.serial_number AS serial_number,
    toUInt32(toYYYYMMDD(toDate(m.measured_at))) AS date_id,
    toDate(m.measured_at) AS measurement_date,
    multiIf(
        m.sensor_type = 'temperature', 1,
        m.sensor_type = 'pressure', 2,
        m.sensor_type = 'acceleration', 3,
        m.sensor_type = 'battery', 4,
        0
    ) AS sensor_id,
    m.sensor_type AS sensor_type,
    m.unit AS unit,
    count() AS measurement_count,
    avg(m.value) AS avg_value,
    min(m.value) AS min_value,
    max(m.value) AS max_value
FROM
    (SELECT * FROM olap.cdc_sensor_measurements FINAL WHERE is_deleted = 0) AS m
INNER JOIN
    (SELECT * FROM olap.cdc_prostheses FINAL WHERE is_deleted = 0) AS pr
    ON pr.prosthesis_id = m.prosthesis_id
INNER JOIN
    (SELECT * FROM olap.cdc_patients FINAL WHERE is_deleted = 0) AS p
    ON p.patient_id = pr.patient_id
GROUP BY
    p.patient_id,
    p.patient_identity_id,
    p.first_name,
    p.last_name,
    pr.prosthesis_id,
    pr.model,
    pr.serial_number,
    date_id,
    measurement_date,
    sensor_id,
    m.sensor_type,
    m.unit;
