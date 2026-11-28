# CDC pipeline (Debezium + Kafka + ClickHouse)

## What runs

CDC is an additional ingestion path. The current Airflow DAG is retained and continues to populate `olap.mart_patient_telemetry_daily` from both source databases.

```text
Oracle XE 21 (CRM.PATIENTS, CRM.PROSTHESES)
        | Debezium Oracle Connector / LogMiner
        v
      Kafka topics: crm.CRM.PATIENTS, crm.CRM.PROSTHESES

PostgreSQL 16 (public.sensor_measurements)
        | Debezium PostgreSQL Connector / pgoutput
        v
      Kafka topic: telemetry.public.sensor_measurements

Kafka -> ClickHouse KafkaEngine -> CDC ReplacingMergeTree state tables
                                  |
                                  v
             refreshable MaterializedView (15 seconds)
                                  |
                                  v
                 olap.mart_patient_telemetry_realtime
```

The CDC state tables use the Kafka partition offset as the ReplacingMergeTree version, so updates and deletes for the same key are ordered by the source topic rather than relying on millisecond timestamps. The realtime mart is refreshed every 15 seconds. A refreshable MV is used deliberately because the aggregate joins three changing source tables: a change to a patient or prosthesis must also update aggregates for measurements that were inserted earlier. An ordinary incremental MV triggered only by telemetry inserts would not recompute those historical joins.

## Docker Compose services

- `kafka` — single-node Kafka in KRaft mode. Internal broker address: `kafka:9092`; host access: `localhost:9092`.
- `debezium-connect` — Kafka Connect with the Oracle and PostgreSQL Debezium connectors. Its custom image adds Oracle `ojdbc11`; REST API from host: `http://localhost:8084`.
- `debezium-register` — one-shot container that registers both connectors through the Kafka Connect REST API.
- `olap-clickhouse` — KafkaEngine consumers and the refreshable realtime mart.

Debezium 3.7.1.Final is pinned with Kafka 4.3.1, the Kafka version against which that release was built and tested. The Oracle connector uses the `hybrid` LogMiner strategy. Debezium 3.7 documents this as combining the faster `online_catalog` path with fallback schema reconstruction. The custom Connect image adds the Oracle JDBC driver, which is distributed separately from the connector because of Oracle licensing terms.

## First start with empty database volumes

The initialization scripts are mounted into the existing database containers:

- `crm-db/000_enable_logminer.sh` enables Oracle ARCHIVELOG and configures the recovery area before the CRM schema is created.
- `crm-db/002_configure_logminer.sql` creates the common `C##DBZUSER`, grants LogMiner privileges, enables supplemental logging for the captured CRM tables, and creates the heartbeat table.
- `data-db/002_debezium.sql` creates the PostgreSQL replication role and publication.
- `clickhouse/cdc.sql` creates KafkaEngine tables, CDC state tables, ingestion MVs, and the realtime refreshable MV.

Start the stack:

```bash
docker compose up -d --build
```

Check connector registration and status:

```bash
curl http://localhost:8084/connectors
curl http://localhost:8084/connectors/oracle-crm-connector/status
curl http://localhost:8084/connectors/postgres-telemetry-connector/status
```

Both connectors should eventually report `RUNNING` for their connector and task.

## Existing database volumes (important)

Docker initialization scripts are only executed automatically when a database volume is first created. Your project already has persistent Oracle, PostgreSQL, and ClickHouse volumes, so adding the scripts does **not** apply the settings retroactively. Do not run `docker compose down -v`; that would delete existing data.

1. Start the source databases:

   ```bash
   docker compose up -d crm-oracle data-postgres
   ```

2. Enable Oracle ARCHIVELOG if it is not already enabled, then configure the Debezium user and table logging:

   ```bash
   docker compose exec crm-oracle bash /container-entrypoint-initdb.d/000_enable_logminer.sh
   docker compose exec -T crm-oracle sqlplus / as sysdba @/container-entrypoint-initdb.d/002_configure_logminer.sql
   ```

   The script checks the current log mode and only performs the mount/restart sequence when ARCHIVELOG is not already enabled.

3. Recreate PostgreSQL so the `wal_level=logical` command-line setting takes effect, then create the replication role and publication:

   ```bash
   docker compose up -d --force-recreate data-postgres
   docker compose exec -T data-postgres psql -U data_user -d data_db -f /docker-entrypoint-initdb.d/002_debezium.sql
   ```

4. Apply the ClickHouse CDC schema to the existing ClickHouse volume:

   ```bash
   docker compose up -d kafka olap-clickhouse
   docker compose exec -T olap-clickhouse clickhouse-client --user olap --password olap_dev --multiquery < clickhouse/cdc.sql
   ```

5. Start/register Debezium and the rest of the application:

   ```bash
   docker compose up -d --build
   ```

   The registration service is part of `docker compose up`. If you change connector JSON files and need to register them again, recreate the one-shot registration service:

   ```bash
   docker compose up -d --force-recreate debezium-register
   ```

If the Oracle container has a custom `ORACLE_SID` or the database/PDB names differ from the supplied Compose configuration, update `debezium/connectors/oracle-crm.json` accordingly. The supplied source uses CDB `XE` and PDB `XEPDB1`.

## Verify CDC data

List Kafka topics:

```bash
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --list
```

Check that ClickHouse has received the source snapshots:

```sql
SELECT count() FROM olap.cdc_patients FINAL;
SELECT count() FROM olap.cdc_prostheses FINAL;
SELECT count() FROM olap.cdc_sensor_measurements FINAL;
SELECT count() FROM olap.mart_patient_telemetry_realtime;
```

Check the refreshable MV status:

```sql
SELECT view, status, last_success_time, next_refresh_time, exception
FROM system.view_refreshes
WHERE database = 'olap' AND view = 'mv_patient_telemetry_realtime';
```

Try a CRM update (commit is required for LogMiner to publish it):

```sql
UPDATE CRM.PATIENTS SET FIRST_NAME = 'Jonathan' WHERE PATIENT_ID = 1;
COMMIT;
```

Try a telemetry update:

```sql
UPDATE sensor_measurements SET value = value + 1 WHERE measurement_id = 1;
```

Within the next refresh interval, the realtime mart should reflect the changed source rows. The batch mart remains controlled by the existing Airflow schedule.

## API and UI

- `GET /report?date=YYYY-MM-DD` — existing batch mart and existing batch report cache.
- `GET /report?date=YYYY-MM-DD&realtime=1` — realtime CDC mart.
- `GET /report/days` — available dates from the batch mart.
- `GET /report/days?realtime=1` — available dates from the realtime mart.

The React report page has a **Realtime** toggle. It applies to both the dates list and report generation. Batch and realtime S3 manifests are stored under separate key prefixes, and the realtime manifest cache TTL defaults to 15 seconds (`REALTIME_REPORT_CACHE_TTL`). This is aligned with the 15-second ClickHouse MV refresh cadence. Generated CSV objects remain immutable and are delivered through the existing signed CDN URL flow.

## Operational notes

- Oracle ARCHIVELOG generates archive files. The example config reserves a 10 GB fast recovery area; monitor it and configure a suitable archive-log retention/cleanup policy for long-running environments.
- PostgreSQL logical replication slots retain WAL until Debezium advances its confirmed LSN. Monitor `pg_replication_slots` and ensure the connector remains healthy; an inactive slot can cause WAL disk growth.
- Kafka topic retention is set to unlimited for this local exercise so the Oracle schema-history topic is not expired. This also means CDC topics can grow; use explicit retention and lifecycle policies in a long-running environment.
- The Debezium image and single-node Kafka configuration are for local development/education, not a production HA deployment.
