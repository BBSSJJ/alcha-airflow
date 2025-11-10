from datetime import datetime, timedelta
import logging
from airflow import DAG
from airflow.providers.postgres.operators.postgres import PostgresOperator
from airflow.operators.python import PythonOperator
from airflow.operators.empty import EmptyOperator
from airflow.hooks.base import BaseHook
import pandas as pd
import sqlalchemy
from lib.redshift_schema import CREATE_TABLE_SQLS

# -----------------------------------
#  DAG 기본 설정
# -----------------------------------
default_args = {
    "owner": "vehicle-analytics",
    "depends_on_past": False,
    # "retries": 1,
    # "retry_delay": timedelta(minutes=5),
}

dag = DAG(
    dag_id="daily_vehicle_score_pipeline",
    description="Daily aggregation and score calculation for vehicle data",
    default_args=default_args,
    # schedule_interval="0 0 * * *",  # 매일 자정
    schedule_interval=None,  # 수동 실행
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=["vehicle", "analytics", "score"],
)

# -----------------------------------
#  Step 1️⃣ Redshift - 하루치 데이터 집계
# -----------------------------------
test_connection_sql = "SELECT 1;"

copy_realtime_sql = """
DELETE FROM realtime_data
WHERE DATEADD(hour, 9, timestamp)::DATE = '{{ macros.ds_add(ds, -1) }}'::DATE;

COPY realtime_data
FROM 's3://team-alcha-etl-bucket/curated/realtime/year={{ macros.ds_format(macros.ds_add(ds, -1), "%Y-%m-%d", "%Y") }}/month={{ macros.ds_format(macros.ds_add(ds, -1), "%Y-%m-%d", "%m") }}/day={{ macros.ds_format(macros.ds_add(ds, -1), "%Y-%m-%d", "%d") }}/'
IAM_ROLE default
FORMAT AS PARQUET;
"""

copy_periodic_sql = """
DELETE FROM periodic_data
WHERE DATEADD(hour, 9, timestamp)::DATE = '{{ macros.ds_add(ds, -1) }}'::DATE;

COPY periodic_data
FROM 's3://team-alcha-etl-bucket/curated/periodic/year={{ macros.ds_format(macros.ds_add(ds, -1), "%Y-%m-%d", "%Y") }}/month={{ macros.ds_format(macros.ds_add(ds, -1), "%Y-%m-%d", "%m") }}/day={{ macros.ds_format(macros.ds_add(ds, -1), "%Y-%m-%d", "%d") }}/'
IAM_ROLE default
FORMAT AS PARQUET;
"""

copy_engine_status_sql = """
DELETE FROM engine_status
WHERE DATEADD(hour, 9, timestamp)::DATE = '{{ macros.ds_add(ds, -1) }}'::DATE;

COPY engine_status
FROM 's3://team-alcha-etl-bucket/curated/event/engine_status/year={{ macros.ds_format(macros.ds_add(ds, -1), "%Y-%m-%d", "%Y") }}/month={{ macros.ds_format(macros.ds_add(ds, -1), "%Y-%m-%d", "%m") }}/day={{ macros.ds_format(macros.ds_add(ds, -1), "%Y-%m-%d", "%d") }}/'
IAM_ROLE default
FORMAT AS PARQUET;
"""

copy_sudden_acc_sql = """
DELETE FROM sudden_acceleration
WHERE DATEADD(hour, 9, timestamp)::DATE = '{{ macros.ds_add(ds, -1) }}'::DATE;

COPY sudden_acceleration
FROM 's3://team-alcha-etl-bucket/curated/event/sudden_acceleration/year={{ macros.ds_format(macros.ds_add(ds, -1), "%Y-%m-%d", "%Y") }}/month={{ macros.ds_format(macros.ds_add(ds, -1), "%Y-%m-%d", "%m") }}/day={{ macros.ds_format(macros.ds_add(ds, -1), "%Y-%m-%d", "%d") }}/'
IAM_ROLE default
FORMAT AS PARQUET;
"""

aggregate_sql = """
DROP TABLE IF EXISTS vehicle_daily_aggregated_stg;

CREATE TABLE vehicle_daily_aggregated_stg AS
WITH realtime_avg AS (
    SELECT
        vehicle_id,
        AVG(engine_rpm) AS engine_rpm_avg,
        AVG(brake_pressure) AS brake_pressure
    FROM realtime_data
    WHERE DATEADD(hour, 9, timestamp)::DATE = '{{ macros.ds_add(ds, -1) }}'::DATE
      AND gear_position_mode = 'D'
      AND vehicle_speed > 1
      AND engine_status_ignition = 'ON'
    GROUP BY vehicle_id
),
periodic_avg AS (
    SELECT
        vehicle_id,
        AVG(engine_coolant_temp) AS engine_coolant_temp_avg,
        AVG(transmission_oil_temp) AS transmission_oil_temp_avg,
        AVG(battery_voltage) AS battery_voltage_avg,
        AVG(alternator_output) AS alternator_output_avg,
        AVG(temperature_ambient) AS temperature_ambient_avg
    FROM periodic_data
    WHERE DATEADD(hour, 9, timestamp)::DATE = '{{ macros.ds_add(ds, -1) }}'::DATE
    GROUP BY vehicle_id
),
engine_counts AS (
    SELECT
        vehicle_id,
        MAX(dct_count) - MIN(dct_count) AS dtc_count,
        MAX(transmission_gear_change_count) - MIN(transmission_gear_change_count) AS gear_change_count,
        MAX(abs_activation_count) - MIN(abs_activation_count) AS abs_activation_count,
        MAX(suspension_shock_count) - MIN(suspension_shock_count) AS suspension_shock_count,
        MAX(adas_sensor_fault_count) - MIN(adas_sensor_fault_count) AS adas_sensor_fault_count,
        MAX(aeb_activation_count) - MIN(aeb_activation_count) AS aeb_activation_count,
        COUNT(CASE WHEN engine_status_ignition = 'ON' THEN 1 END) AS engine_start_count
    FROM engine_status
    WHERE DATEADD(hour, 9, timestamp)::DATE = '{{ macros.ds_add(ds, -1) }}'::DATE
    GROUP BY vehicle_id
),
suddenacc_counts AS (
    SELECT vehicle_id, COUNT(*) AS suddenacc_count
    FROM sudden_acceleration
    WHERE DATEADD(hour, 9, timestamp)::DATE = '{{ macros.ds_add(ds, -1) }}'::DATE
    GROUP BY vehicle_id
)
SELECT
    e.vehicle_id,
    '{{ macros.ds_add(ds, -1) }}'::DATE AS analysis_date,
    COALESCE(r.engine_rpm_avg, 0) AS engine_rpm_avg,
    COALESCE(p.engine_coolant_temp_avg, 0) AS engine_coolant_temp_avg,
    COALESCE(p.transmission_oil_temp_avg, 0) AS transmission_oil_temp_avg,
    COALESCE(p.battery_voltage_avg, 13.5) AS battery_voltage_avg,
    COALESCE(p.alternator_output_avg, 0) AS alternator_output_avg,
    COALESCE(p.temperature_ambient_avg, 20) AS temperature_ambient_avg,
    COALESCE(e.dtc_count, 0) AS dtc_count,
    COALESCE(e.gear_change_count, 0) AS gear_change_count,
    COALESCE(e.abs_activation_count, 0) AS abs_activation_count,
    COALESCE(e.suspension_shock_count, 0) AS suspension_shock_count,
    COALESCE(e.adas_sensor_fault_count, 0) AS adas_sensor_fault_count,
    COALESCE(e.aeb_activation_count, 0) AS aeb_activation_count,
    COALESCE(e.engine_start_count, 0) AS engine_start_count,
    COALESCE(s.suddenacc_count, 0) AS suddenacc_count,
    COALESCE(r.brake_pressure, 30) AS brake_pressure
FROM engine_counts e
LEFT JOIN realtime_avg r ON e.vehicle_id = r.vehicle_id
LEFT JOIN periodic_avg p ON e.vehicle_id = p.vehicle_id
LEFT JOIN suddenacc_counts s ON e.vehicle_id = s.vehicle_id;
"""

VEHICLE_SCORE_TABLE_SQL = """
CREATE TABLE IF NOT EXISTS vehicle_score_daily (
    vehicle_id VARCHAR(128) NOT NULL,
    analysis_date DATE NOT NULL,
    engine_rpm_avg DOUBLE,
    engine_coolant_temp_avg DOUBLE,
    transmission_oil_temp_avg DOUBLE,
    battery_voltage_avg DOUBLE,
    temperature_ambient_avg DOUBLE,
    dtc_count INT,
    gear_change_count INT,
    abs_activation_count INT,
    suspension_shock_count INT,
    adas_sensor_fault_count INT,
    aeb_activation_count INT,
    engine_start_count INT,
    suddenacc_count INT,
    final_score DOUBLE,
    engine_powertrain_score DOUBLE,
    transmission_drivetrain_score DOUBLE,
    brake_suspension_score DOUBLE,
    adas_safety_score DOUBLE,
    electrical_battery_score DOUBLE,
    other_score DOUBLE,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
    PRIMARY KEY (vehicle_id, analysis_date)
) ENGINE=InnoDB;
"""

def check_mysql_connection():
    mysql_conn = BaseHook.get_connection("mysql")
    engine = sqlalchemy.create_engine(
        f"mysql+mysqldb://{mysql_conn.login}:{mysql_conn.password}@{mysql_conn.host}:{mysql_conn.port}/{mysql_conn.schema}"
    )
    try:
        with engine.connect() as conn:
            conn.execute(sqlalchemy.text("SELECT 1"))
    finally:
        engine.dispose()

def ensure_mysql_vehicle_score_table():
    mysql_conn = BaseHook.get_connection("mysql")
    engine = sqlalchemy.create_engine(
        f"mysql+mysqldb://{mysql_conn.login}:{mysql_conn.password}@{mysql_conn.host}:{mysql_conn.port}/{mysql_conn.schema}"
    )
    try:
        with engine.begin() as conn:
            conn.execute(sqlalchemy.text(VEHICLE_SCORE_TABLE_SQL))
    finally:
        engine.dispose()

check_connection_task = PostgresOperator(
    task_id="check_redshift_connection",
    postgres_conn_id="redshift",
    sql=test_connection_sql,
    autocommit=True,
    dag=dag,
)

check_mysql_connection_task = PythonOperator(
    task_id="check_mysql_connection",
    python_callable=check_mysql_connection,
    dag=dag,
)

ensure_mysql_tables_task = PythonOperator(
    task_id="ensure_mysql_vehicle_score_table",
    python_callable=ensure_mysql_vehicle_score_table,
    dag=dag,
)

ensure_tables_task = PostgresOperator(
    task_id="ensure_redshift_tables",
    postgres_conn_id="redshift",
    sql=CREATE_TABLE_SQLS,
    autocommit=True,
    dag=dag,
)

copy_realtime_task = PostgresOperator(
    task_id="copy_realtime_prev_day",
    postgres_conn_id="redshift",
    sql=copy_realtime_sql,
    autocommit=True,
    dag=dag,
)

copy_periodic_task = PostgresOperator(
    task_id="copy_periodic_prev_day",
    postgres_conn_id="redshift",
    sql=copy_periodic_sql,
    autocommit=True,
    dag=dag,
)

copy_engine_status_task = PostgresOperator(
    task_id="copy_engine_status_prev_day",
    postgres_conn_id="redshift",
    sql=copy_engine_status_sql,
    autocommit=True,
    dag=dag,
)

copy_sudden_acc_task = PostgresOperator(
    task_id="copy_sudden_acc_prev_day",
    postgres_conn_id="redshift",
    sql=copy_sudden_acc_sql,
    autocommit=True,
    dag=dag,
)

aggregate_task = PostgresOperator(
    task_id="aggregate_daily_vehicle_data",
    postgres_conn_id="redshift",  # ✅ Redshift 연결 ID
    sql=aggregate_sql,
    autocommit=True,
    dag=dag,
)

# -----------------------------------
#  Step 2️⃣ PythonOperator - 점수 계산 및 MySQL 업서트
# -----------------------------------

def calculate_and_insert_scores(**context):
    from airflow.providers.postgres.hooks.postgres import PostgresHook

    logger = logging.getLogger("airflow.task")

    # Redshift 연결 (PostgresHook 사용)
    redshift_hook = PostgresHook(postgres_conn_id="redshift")
    redshift_conn = redshift_hook.get_conn()
    redshift_cursor = redshift_conn.cursor()

    redshift_cursor.execute("SELECT * FROM vehicle_daily_aggregated_stg;")
    columns = [desc[0] for desc in redshift_cursor.description]
    data = redshift_cursor.fetchall()
    df = pd.DataFrame(data, columns=columns)

    if df.empty:
        logger.info("No vehicle data found for scoring. Skipping MySQL upsert.")
        redshift_cursor.close()
        redshift_conn.close()
        return

    df["analysis_date"] = pd.to_datetime(df["analysis_date"]).dt.date
    df = df.fillna(
        {
            "engine_rpm_avg": 0.0,
            "engine_coolant_temp_avg": 85.0,
            "transmission_oil_temp_avg": 85.0,
            "battery_voltage_avg": 13.5,
            "alternator_output_avg": 0.0,
            "temperature_ambient_avg": 20.0,
            "dtc_count": 0,
            "gear_change_count": 0,
            "abs_activation_count": 0,
            "suspension_shock_count": 0,
            "adas_sensor_fault_count": 0,
            "aeb_activation_count": 0,
            "engine_start_count": 0,
            "suddenacc_count": 0,
            "brake_pressure": 30.0,
        }
    )

    # ---- 점수 계산 ----
    def clip(v, minv, maxv): return max(minv, min(v, maxv))

    def calc_engine(row):
        rpm = clip(100 - max(0, row.engine_rpm_avg - 3000) * 0.05, 0, 100)
        coolant = clip(100 - abs(85 - row.engine_coolant_temp_avg) * 2, 0, 100)
        dtc = clip(100 - row.dtc_count * 25, 0, 100)
        return round(rpm * 0.3 + coolant * 0.5 + dtc * 0.2, 2)

    def calc_trans(row):
        oil = clip(100 - abs(85 - row.transmission_oil_temp_avg) * 2, 0, 100)
        gear = clip(100 - max(0, row.gear_change_count - 150) * 0.2, 0, 100)
        return round(oil * 0.6 + gear * 0.4, 2)

    def calc_brake(row):
        abs_ = clip(100 - max(0, row.abs_activation_count - 5) * 5, 0, 100)
        susp = clip(100 - max(0, row.suspension_shock_count - 50) * 0.4, 0, 100)
        brakep = clip(100 - abs(30 - row.brake_pressure) * 2, 0, 100)
        return round((abs_ + susp + brakep) / 3, 2)

    def calc_adas(row):
        adas = clip(100 - max(0, row.adas_sensor_fault_count - 1) * 10, 0, 100)
        aeb = clip(100 - max(0, row.aeb_activation_count - 1) * 10, 0, 100)
        return round((adas + aeb) / 2, 2)

    def calc_elec(row):
        volt = clip(100 - abs(13.5 - row.battery_voltage_avg) * 10, 0, 100)
        start = clip(100 - max(0, row.engine_start_count - 5) * 10, 0, 100)
        return round(volt * 0.8 + start * 0.2, 2)

    def calc_other(row):
        acc = clip(100 - max(0, row.suddenacc_count - 3) * 5, 0, 100)
        temp = clip(100 - abs(20 - row.temperature_ambient_avg) * 1, 0, 100)
        return round(acc * 0.7 + temp * 0.3, 2)

    # 계산
    df["engine_powertrain_score"] = df.apply(calc_engine, axis=1)
    df["transmission_drivetrain_score"] = df.apply(calc_trans, axis=1)
    df["brake_suspension_score"] = df.apply(calc_brake, axis=1)
    df["adas_safety_score"] = df.apply(calc_adas, axis=1)
    df["electrical_battery_score"] = df.apply(calc_elec, axis=1)
    df["other_score"] = df.apply(calc_other, axis=1)

    # 종합 점수
    df["final_score"] = round(
        df.engine_powertrain_score * 0.25 +
        df.transmission_drivetrain_score * 0.15 +
        df.brake_suspension_score * 0.15 +
        df.adas_safety_score * 0.15 +
        df.electrical_battery_score * 0.10 +
        df.other_score * 0.20, 2
    )

    # MySQL 연결
    mysql_conn = BaseHook.get_connection("mysql")
    engine = sqlalchemy.create_engine(
        f"mysql+mysqldb://{mysql_conn.login}:{mysql_conn.password}@{mysql_conn.host}:{mysql_conn.port}/{mysql_conn.schema}"
    )

    metric_columns = [
        "engine_rpm_avg",
        "engine_coolant_temp_avg",
        "transmission_oil_temp_avg",
        "battery_voltage_avg",
        "alternator_output_avg" if "alternator_output_avg" in df.columns else None,
        "temperature_ambient_avg",
        "dtc_count",
        "gear_change_count",
        "abs_activation_count",
        "suspension_shock_count",
        "adas_sensor_fault_count",
        "aeb_activation_count",
        "engine_start_count",
        "suddenacc_count",
    ]
    metric_columns = [col for col in metric_columns if col is not None]

    payload = df[
        [
            "vehicle_id",
            "analysis_date",
            *metric_columns,
            "final_score",
            "engine_powertrain_score",
            "transmission_drivetrain_score",
            "brake_suspension_score",
            "adas_safety_score",
            "electrical_battery_score",
            "other_score",
        ]
    ].to_dict(orient="records")

    if payload:
        upsert_sql = sqlalchemy.text(
            """
            INSERT INTO vehicle_score_daily (
                vehicle_id,
                analysis_date,
                engine_rpm_avg,
                engine_coolant_temp_avg,
                transmission_oil_temp_avg,
                battery_voltage_avg,
                temperature_ambient_avg,
                dtc_count,
                gear_change_count,
                abs_activation_count,
                suspension_shock_count,
                adas_sensor_fault_count,
                aeb_activation_count,
                engine_start_count,
                suddenacc_count,
                final_score,
                engine_powertrain_score,
                transmission_drivetrain_score,
                brake_suspension_score,
                adas_safety_score,
                electrical_battery_score,
                other_score
            ) VALUES (
                :vehicle_id,
                :analysis_date,
                :engine_rpm_avg,
                :engine_coolant_temp_avg,
                :transmission_oil_temp_avg,
                :battery_voltage_avg,
                :temperature_ambient_avg,
                :dtc_count,
                :gear_change_count,
                :abs_activation_count,
                :suspension_shock_count,
                :adas_sensor_fault_count,
                :aeb_activation_count,
                :engine_start_count,
                :suddenacc_count,
                :final_score,
                :engine_powertrain_score,
                :transmission_drivetrain_score,
                :brake_suspension_score,
                :adas_safety_score,
                :electrical_battery_score,
                :other_score
            )
            ON DUPLICATE KEY UPDATE
                final_score = VALUES(final_score),
                engine_powertrain_score = VALUES(engine_powertrain_score),
                transmission_drivetrain_score = VALUES(transmission_drivetrain_score),
                brake_suspension_score = VALUES(brake_suspension_score),
                adas_safety_score = VALUES(adas_safety_score),
                electrical_battery_score = VALUES(electrical_battery_score),
                other_score = VALUES(other_score),
                engine_rpm_avg = VALUES(engine_rpm_avg),
                engine_coolant_temp_avg = VALUES(engine_coolant_temp_avg),
                transmission_oil_temp_avg = VALUES(transmission_oil_temp_avg),
                battery_voltage_avg = VALUES(battery_voltage_avg),
                temperature_ambient_avg = VALUES(temperature_ambient_avg),
                dtc_count = VALUES(dtc_count),
                gear_change_count = VALUES(gear_change_count),
                abs_activation_count = VALUES(abs_activation_count),
                suspension_shock_count = VALUES(suspension_shock_count),
                adas_sensor_fault_count = VALUES(adas_sensor_fault_count),
                aeb_activation_count = VALUES(aeb_activation_count),
                engine_start_count = VALUES(engine_start_count),
                suddenacc_count = VALUES(suddenacc_count)
            """
        )
        with engine.begin() as conn:
            conn.execute(upsert_sql, payload)
    else:
        logger.info("No rows to upsert into MySQL vehicle_score_daily.")

    engine.dispose()
    redshift_cursor.close()
    redshift_conn.close()

score_task = PythonOperator(
    task_id="calculate_and_insert_vehicle_scores",
    python_callable=calculate_and_insert_scores,
    provide_context=True,
    dag=dag,
)

copy_tasks = [
    copy_realtime_task,
    copy_periodic_task,
    copy_engine_status_task,
    copy_sudden_acc_task,
]

ready_for_copy = EmptyOperator(task_id="ready_for_copy", dag=dag)

check_connection_task >> ensure_tables_task >> ready_for_copy
check_mysql_connection_task >> ensure_mysql_tables_task >> ready_for_copy

ready_for_copy >> copy_tasks

for task in copy_tasks:
    task >> aggregate_task
aggregate_task >> score_task
