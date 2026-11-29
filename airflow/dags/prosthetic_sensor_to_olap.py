from collections import defaultdict
from datetime import date, datetime, timedelta
import logging
import os

import clickhouse_connect
import pendulum
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.oracle.hooks.oracle import OracleHook
from airflow.providers.postgres.hooks.postgres import PostgresHook


DAG_ID = "prosthesis_sensor_to_olap"

SENSOR_IDS = {
    "temperature": 1,
    "pressure": 2,
    "acceleration": 3,
    "battery": 4,
}


def _clickhouse_client():
    return clickhouse_connect.get_client(
        host=os.getenv("CLICKHOUSE_HOST", "olap-clickhouse"),
        port=int(os.getenv("CLICKHOUSE_PORT", "8123")),
        username=os.getenv("CLICKHOUSE_USER", "olap"),
        password=os.getenv("CLICKHOUSE_PASSWORD", "olap_dev"),
        database=os.getenv("CLICKHOUSE_DATABASE", "olap"),
        connect_timeout=10,
        send_receive_timeout=300,
    )


def _date_key(value: datetime) -> tuple[int, date]:
    day = value.date()
    return int(day.strftime("%Y%m%d")), day


def load_daily_mart() -> None:
    """Rebuild the daily reporting mart directly from the source databases."""
    oracle_hook = OracleHook(oracle_conn_id="source_oracle")
    with oracle_hook.get_conn() as oracle_conn:
        with oracle_conn.cursor() as cur:
            cur.execute("""
                SELECT patient_id, patient_identity_id, first_name, last_name
                FROM CRM.PATIENTS
                ORDER BY patient_id
            """)
            patients = cur.fetchall()

            cur.execute("""
                SELECT prosthesis_id, patient_id, model, serial_number
                FROM CRM.PROSTHESES
                ORDER BY prosthesis_id
            """)
            prostheses = cur.fetchall()

    patient_details = {
        patient_id: (identity_id, first_name, last_name)
        for patient_id, identity_id, first_name, last_name in patients
    }
    prosthesis_details = {}
    for prosthesis_id, patient_id, model, serial_number in prostheses:
        if patient_id not in patient_details:
            raise ValueError(
                f"Prosthesis {prosthesis_id} references missing patient {patient_id}"
            )
        prosthesis_details[prosthesis_id] = (
            patient_id, model, serial_number
        )

    source_hook = PostgresHook(postgres_conn_id="source_telemetry")
    with source_hook.get_conn() as source_conn:
        with source_conn.cursor() as cur:
            cur.execute("""
                SELECT measurement_id, prosthesis_id, sensor_type,
                       measured_at, value, unit
                FROM sensor_measurements
                ORDER BY measurement_id
            """)
            measurements = cur.fetchall()

    sensor_units: dict[str, str] = {}
    aggregates = defaultdict(lambda: {
        "count": 0,
        "sum": 0.0,
        "min": None,
        "max": None,
    })

    for (measurement_id, prosthesis_id, sensor_type,
         measured_at, value, unit) in measurements:
        if sensor_type not in SENSOR_IDS:
            raise ValueError(f"Unsupported sensor_type: {sensor_type}")
        previous_unit = sensor_units.setdefault(sensor_type, unit)
        if previous_unit != unit:
            raise ValueError(
                f"Inconsistent units for sensor_type={sensor_type}: "
                f"{previous_unit!r} and {unit!r}"
            )
        if prosthesis_id not in prosthesis_details:
            raise ValueError(
                f"Measurement {measurement_id} references unknown prosthesis "
                f"{prosthesis_id}"
            )

        patient_id, prosthesis_model, serial_number = prosthesis_details[prosthesis_id]
        patient_identity_id, first_name, last_name = patient_details[patient_id]
        date_id, measurement_date = _date_key(measured_at)
        sensor_id = SENSOR_IDS[sensor_type]
        key = (patient_id, prosthesis_id, date_id, sensor_id, unit)
        aggregate = aggregates[key]
        aggregate.update({
            "patient_identity_id": patient_identity_id,
            "first_name": first_name,
            "last_name": last_name,
            "prosthesis_model": prosthesis_model,
            "serial_number": serial_number,
            "measurement_date": measurement_date,
            "sensor_type": sensor_type,
            "unit": unit,
        })
        aggregate["count"] += 1
        aggregate["sum"] += float(value)
        aggregate["min"] = value if aggregate["min"] is None else min(aggregate["min"], value)
        aggregate["max"] = value if aggregate["max"] is None else max(aggregate["max"], value)

    mart_rows = []
    for (patient_id, prosthesis_id, date_id, sensor_id, unit), aggregate in aggregates.items():
        mart_rows.append((
            patient_id,
            aggregate["patient_identity_id"],
            aggregate["first_name"],
            aggregate["last_name"],
            prosthesis_id,
            aggregate["prosthesis_model"],
            aggregate["serial_number"],
            date_id,
            aggregate["measurement_date"],
            sensor_id,
            aggregate["sensor_type"],
            unit,
            aggregate["count"],
            aggregate["sum"] / aggregate["count"],
            aggregate["min"],
            aggregate["max"],
        ))

    ch = _clickhouse_client()
    try:
        ch.command("TRUNCATE TABLE olap.mart_patient_telemetry_daily")
        if mart_rows:
            ch.insert(
                "olap.mart_patient_telemetry_daily",
                mart_rows,
                column_names=[
                    "patient_id", "patient_identity_id", "first_name", "last_name",
                    "prosthesis_id", "prosthesis_model", "serial_number",
                    "date_id", "measurement_date", "sensor_id", "sensor_type", "unit",
                    "measurement_count", "avg_value", "min_value", "max_value",
                ],
            )
    finally:
        ch.close()

    logging.info(
        "ClickHouse daily mart rebuilt: patients=%d prostheses=%d "
        "source_measurements=%d mart_rows=%d",
        len(patients), len(prostheses), len(measurements), len(mart_rows),
    )


with DAG(
    dag_id=DAG_ID,
    description="Rebuild the daily telemetry reporting mart from source databases",
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    schedule="@daily",
    catchup=False,
    max_active_runs=1,
    default_args={
        "owner": "etl",
        "retries": 2,
        "retry_delay": timedelta(minutes=2),
    },
    tags=["prosthesis", "etl", "clickhouse", "reporting-mart"],
) as dag:
    load_mart = PythonOperator(
        task_id="load_daily_mart",
        python_callable=load_daily_mart,
    )
