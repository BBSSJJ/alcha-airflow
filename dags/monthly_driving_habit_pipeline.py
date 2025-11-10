from datetime import datetime, timedelta
import logging
import pendulum
from airflow import DAG
from airflow.providers.postgres.operators.postgres import PostgresOperator
from airflow.operators.python import PythonOperator
from airflow.operators.empty import EmptyOperator
from airflow.hooks.base import BaseHook
import pandas as pd
import sqlalchemy
from lib.redshift_schema import CREATE_TABLE_SQLS

# -----------------------------------
# DAG 기본 설정
# -----------------------------------
default_args = {
    "owner": "vehicle-analytics",
    "depends_on_past": False,
    # "retries": 1,
    # "retry_delay": timedelta(minutes=10),
}

dag = DAG(
    dag_id="monthly_driving_habit_pipeline",
    description="Monthly driving habit statistics aggregation and insert into MySQL",
    default_args=default_args,
    schedule_interval="30 0 1 * *",  # 매월 1일 00:30
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=["vehicle", "analytics", "monthly", "habit"],
)

# -----------------------------------
# Step 1️⃣ Redshift - 월간 운전습관 통계 계산 (TEMP TABLE 생성)
# -----------------------------------
test_connection_sql = "SELECT 1;"

copy_engine_status_month_sql = """
{% set prev_month_start = execution_date.subtract(months=1).start_of('month') %}
DELETE FROM engine_status
WHERE DATE_TRUNC('month', timestamp) = DATE_TRUNC('month', '{{ prev_month_start.to_date_string() }}'::DATE);

COPY engine_status
FROM 's3://team-alcha-etl-bucket/curated/event/engine_status/year={{ prev_month_start.format("YYYY") }}/month={{ prev_month_start.format("MM") }}/'
IAM_ROLE default
FORMAT AS PARQUET;
"""

copy_sudden_acc_month_sql = """
{% set prev_month_start = execution_date.subtract(months=1).start_of('month') %}
DELETE FROM sudden_acceleration
WHERE DATE_TRUNC('month', timestamp) = DATE_TRUNC('month', '{{ prev_month_start.to_date_string() }}'::DATE);

COPY sudden_acceleration
FROM 's3://team-alcha-etl-bucket/curated/event/sudden_acceleration/year={{ prev_month_start.format("YYYY") }}/month={{ prev_month_start.format("MM") }}/'
IAM_ROLE default
FORMAT AS PARQUET;
"""

copy_realtime_month_sql = """
{% set prev_month_start = execution_date.subtract(months=1).start_of('month') %}
DELETE FROM realtime_data
WHERE DATE_TRUNC('month', timestamp) = DATE_TRUNC('month', '{{ prev_month_start.to_date_string() }}'::DATE);

COPY realtime_data
FROM 's3://team-alcha-etl-bucket/curated/realtime/year={{ prev_month_start.format("YYYY") }}/month={{ prev_month_start.format("MM") }}/'
IAM_ROLE default
FORMAT AS PARQUET;
"""

habit_sql = """
{% set prev_month_start = execution_date.subtract(months=1).start_of('month') %}
{% set next_month_start = execution_date.start_of('month') %}
TRUNCATE TABLE driving_habit_monthly_stg;

INSERT INTO driving_habit_monthly_stg (
    vehicle_id,
    analysis_month,
    acceleration_events,
    lane_departure_events,
    night_drive_ratio,
    avg_drive_duration_minutes,
    avg_speed,
    avg_distance
)
SELECT
    es.vehicle_id,
    DATE_TRUNC('month', '{{ prev_month_start.to_date_string() }}'::DATE) AS analysis_month,

    /* 1️⃣ 급가속 횟수 */
    COALESCE(sa.acceleration_events, 0) AS acceleration_events,

    /* 2️⃣ 차선이탈 경고 횟수 */
    GREATEST(0, COALESCE(MAX(es.line_departure_warning_cont) - MIN(es.line_departure_warning_cont), 0)) AS lane_departure_events,

    /* 3️⃣ 야간 운전 비율 */
    ROUND(
        COALESCE(SUM(
            CASE
                WHEN DATE_PART(hour, es.timestamp) BETWEEN 20 AND 23
                     OR DATE_PART(hour, es.timestamp) BETWEEN 0 AND 5
                THEN 1 ELSE 0 END
        )::FLOAT
        /
        NULLIF(COUNT(CASE WHEN es.engine_status_ignition = 'ON' THEN 1 END), 0), 0)
    , 3) AS night_drive_ratio,

    /* 4️⃣ 평균 운행 시간(분) */
    ROUND(
        COALESCE(AVG(DATEDIFF(second, trip.start_time, trip.end_time)) / 60.0, 0)
    , 1) AS avg_drive_duration_minutes,

    /* 5️⃣ 평균 속도 */
    ROUND(COALESCE(AVG(rd.vehicle_speed), 0), 2) AS avg_speed,

    /* 6️⃣ 평균 주행거리(km) */
    ROUND(
        COALESCE(
            (MAX(es.total_distance) - MIN(es.total_distance)) / NULLIF(COUNT(DISTINCT trip.trip_id), 0)
        , 0)
    , 2) AS avg_distance

FROM engine_status es

LEFT JOIN (
    SELECT
        vehicle_id,
        COUNT(*) AS acceleration_events
    FROM sudden_acceleration
    WHERE timestamp::DATE >= DATE_TRUNC('month', '{{ prev_month_start.to_date_string() }}'::DATE)
      AND timestamp::DATE < DATE_TRUNC('month', '{{ next_month_start.to_date_string() }}'::DATE)
    GROUP BY vehicle_id
) sa ON sa.vehicle_id = es.vehicle_id

LEFT JOIN (
    SELECT
        vehicle_id,
        ROW_NUMBER() OVER (PARTITION BY vehicle_id ORDER BY MIN(timestamp)) AS trip_id,
        MIN(timestamp) AS start_time,
        MAX(timestamp) AS end_time
    FROM engine_status
    WHERE engine_status_ignition = 'ON'
      AND timestamp::DATE >= DATE_TRUNC('month', '{{ prev_month_start.to_date_string() }}'::DATE)
      AND timestamp::DATE < DATE_TRUNC('month', '{{ next_month_start.to_date_string() }}'::DATE)
    GROUP BY vehicle_id, DATEADD(day, DATEDIFF(day, '1970-01-01', timestamp), '1970-01-01')
) trip ON trip.vehicle_id = es.vehicle_id

LEFT JOIN (
    SELECT
        vehicle_id,
        AVG(vehicle_speed) AS vehicle_speed
    FROM realtime_data
    WHERE vehicle_speed > 1
      AND engine_status_ignition = 'ON'
      AND timestamp::DATE >= DATE_TRUNC('month', '{{ prev_month_start.to_date_string() }}'::DATE)
      AND timestamp::DATE < DATE_TRUNC('month', '{{ next_month_start.to_date_string() }}'::DATE)
    GROUP BY vehicle_id
) rd ON rd.vehicle_id = es.vehicle_id

WHERE es.timestamp::DATE >= DATE_TRUNC('month', '{{ prev_month_start.to_date_string() }}'::DATE)
  AND es.timestamp::DATE < DATE_TRUNC('month', '{{ next_month_start.to_date_string() }}'::DATE)
  AND es.engine_status_ignition = 'ON'

GROUP BY
    es.vehicle_id,
    COALESCE(sa.acceleration_events, 0);
"""

DRIVING_HABIT_TABLE_SQL = """
CREATE TABLE IF NOT EXISTS driving_habit_monthly (
    vehicle_id VARCHAR(128) NOT NULL,
    analysis_month DATE NOT NULL,
    acceleration_events INT,
    lane_departure_events INT,
    night_drive_ratio DOUBLE,
    avg_drive_duration_minutes DOUBLE,
    avg_speed DOUBLE,
    avg_distance DOUBLE,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
    PRIMARY KEY (vehicle_id, analysis_month)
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

def ensure_mysql_driving_habit_table():
    mysql_conn = BaseHook.get_connection("mysql")
    engine = sqlalchemy.create_engine(
        f"mysql+mysqldb://{mysql_conn.login}:{mysql_conn.password}@{mysql_conn.host}:{mysql_conn.port}/{mysql_conn.schema}"
    )
    try:
        with engine.begin() as conn:
            conn.execute(sqlalchemy.text(DRIVING_HABIT_TABLE_SQL))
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
    task_id="ensure_mysql_driving_habit_table",
    python_callable=ensure_mysql_driving_habit_table,
    dag=dag,
)

ensure_tables_task = PostgresOperator(
    task_id="ensure_redshift_tables",
    postgres_conn_id="redshift",
    sql=CREATE_TABLE_SQLS,
    autocommit=True,
    dag=dag,
)

copy_engine_status_month_task = PostgresOperator(
    task_id="copy_engine_status_prev_month",
    postgres_conn_id="redshift",
    sql=copy_engine_status_month_sql,
    autocommit=True,
    dag=dag,
)

copy_sudden_acc_month_task = PostgresOperator(
    task_id="copy_sudden_acc_prev_month",
    postgres_conn_id="redshift",
    sql=copy_sudden_acc_month_sql,
    autocommit=True,
    dag=dag,
)

copy_realtime_month_task = PostgresOperator(
    task_id="copy_realtime_prev_month",
    postgres_conn_id="redshift",
    sql=copy_realtime_month_sql,
    autocommit=True,
    dag=dag,
)

habit_task = PostgresOperator(
    task_id="aggregate_driving_habit_monthly",
    postgres_conn_id="redshift",
    sql=habit_sql,
    autocommit=True,
    dag=dag,
)

# -----------------------------------
# Step 2️⃣ PythonOperator - MySQL에 업서트
# -----------------------------------

def insert_monthly_habit_to_mysql(**context):
    from airflow.providers.postgres.hooks.postgres import PostgresHook

    logger = logging.getLogger("airflow.task")

    # Redshift 데이터 읽기
    redshift_hook = PostgresHook(postgres_conn_id="redshift")
    conn = redshift_hook.get_conn()
    cur = conn.cursor()
    cur.execute("SELECT * FROM driving_habit_monthly_stg;")
    columns = [desc[0] for desc in cur.description]
    data = cur.fetchall()
    df = pd.DataFrame(data, columns=columns)

    if df.empty:
        logger.info("No monthly driving habit data to upsert. Skipping MySQL write.")
        cur.close()
        conn.close()
        return

    exec_date = pendulum.instance(context["execution_date"])
    target_month = exec_date.subtract(months=1).start_of("month").date()
    target_month_str = target_month.strftime("%Y-%m")

    analysis_month = pd.to_datetime(df["analysis_month"]).dt.to_period("M").dt.to_timestamp().dt.date
    df["analysis_month"] = analysis_month
    df = df[df["analysis_month"] == target_month]

    if df.empty:
        logger.info(
            "No monthly driving habit data for target month %s; skipping MySQL write.",
            target_month_str,
            )
        cur.close()
        conn.close()
        return

    # MySQL 연결
    mysql_conn = BaseHook.get_connection("mysql")
    engine = sqlalchemy.create_engine(
        f"mysql+mysqldb://{mysql_conn.login}:{mysql_conn.password}@{mysql_conn.host}:{mysql_conn.port}/{mysql_conn.schema}"
    )

    # MySQL로 업서트 (PK: vehicle_id + analysis_month)
    payload = df.to_dict(orient="records")

    if payload:
        upsert_sql = sqlalchemy.text(
            """
            INSERT INTO driving_habit_monthly (
                vehicle_id,
                analysis_month,
                acceleration_events,
                lane_departure_events,
                night_drive_ratio,
                avg_drive_duration_minutes,
                avg_speed,
                avg_distance
            ) VALUES (
                :vehicle_id,
                :analysis_month,
                :acceleration_events,
                :lane_departure_events,
                :night_drive_ratio,
                :avg_drive_duration_minutes,
                :avg_speed,
                :avg_distance
            )
            ON DUPLICATE KEY UPDATE
                acceleration_events = VALUES(acceleration_events),
                lane_departure_events = VALUES(lane_departure_events),
                night_drive_ratio = VALUES(night_drive_ratio),
                avg_drive_duration_minutes = VALUES(avg_drive_duration_minutes),
                avg_speed = VALUES(avg_speed),
                avg_distance = VALUES(avg_distance)
            """
        )
        with engine.begin() as mysql_conn_ctx:
            mysql_conn_ctx.execute(upsert_sql, payload)
    else:
        logger.info("No rows to upsert into MySQL driving_habit_monthly.")

    engine.dispose()
    cur.close()
    conn.close()

insert_task = PythonOperator(
    task_id="insert_driving_habit_monthly_to_mysql",
    python_callable=insert_monthly_habit_to_mysql,
    provide_context=True,
    dag=dag,
)

copy_month_tasks = [
    copy_engine_status_month_task,
    copy_sudden_acc_month_task,
    copy_realtime_month_task,
]

ready_for_copy = EmptyOperator(task_id="ready_for_copy", dag=dag)

check_connection_task >> ensure_tables_task >> ready_for_copy
check_mysql_connection_task >> ensure_mysql_tables_task >> ready_for_copy

ready_for_copy >> copy_month_tasks

for task in copy_month_tasks:
    task >> habit_task

habit_task >> insert_task
