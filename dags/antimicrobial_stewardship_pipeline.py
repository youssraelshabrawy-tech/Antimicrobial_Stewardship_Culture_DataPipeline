from datetime import datetime, timedelta
import os
from airflow.decorators import dag, task
from airflow.operators.bash import BashOperator
from airflow.utils.task_group import TaskGroup

DB_PATH = "/usr/local/airflow/include/clinical_dwh.duckdb"
VENV_PYTHON = "/usr/local/airflow/dbt_venv/bin/python"
DBT_BIN = "/usr/local/airflow/dbt_venv/bin/dbt"
DBT_PROJECT_DIR = "/usr/local/airflow/dbt"
DBT_PROFILES_DIR = "/usr/local/airflow"
DBT_TARGET_PATH = "/tmp/dbt_target"
DBT_LOG_PATH = "/tmp/dbt_logs"
SCRIPTS_DIR = "/usr/local/airflow/scripts"

DEFAULT_ARGS = {
    "owner": "youssra_clinical_de",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
}


@dag(
    dag_id="antimicrobial_stewardship_pipeline",
    default_args=DEFAULT_ARGS,
    description="Hybrid Real-Time (Kafka) & Batch Clinical ETL Pipeline -> Star Schema DWH",
    schedule="@daily",
    start_date=datetime(2026, 11, 1),
    catchup=False,
    tags=["antimicrobial_stewardship", "kafka", "ods", "dwh", "dbt", "duckdb"],
)
def antimicrobial_stewardship_etl():

    # =========================================================================
    # STAGE 1: EXTRACT, KAFKA STREAMING & LOAD TO ODS
    # =========================================================================
    with TaskGroup(group_id="stage_1_extract_and_ods_load") as extract_ods_group:

        @task(task_id="check_raw_source_files")
        def check_raw_files():
            seeds_dir = f"{DBT_PROJECT_DIR}/seeds"
            expected_files = [
                "patients_demographics_v2.csv",
                "cultures_ast_v3.csv",
                "antibiotic_administrations_v2.csv",
            ]
            for file_name in expected_files:
                full_path = os.path.join(seeds_dir, file_name)
                if not os.path.exists(full_path):
                    raise FileNotFoundError(f"Missing raw source file: {full_path}")
                size_mb = os.path.getsize(full_path) / (1024 * 1024)
                print(f"[EXTRACT OK] Found {file_name} ({size_mb:.2f} MB)")

        load_ods_seeds = BashOperator(
            task_id="load_baseline_ods_tables",
            bash_command=(
                f"{DBT_BIN} seed "
                f"--project-dir {DBT_PROJECT_DIR} "
                f"--profiles-dir {DBT_PROFILES_DIR} "
                f"--target-path {DBT_TARGET_PATH} "
                f"--log-path {DBT_LOG_PATH}"
            ),
        )

        produce_kafka_events = BashOperator(
            task_id="stream_clinical_events_to_kafka",
            bash_command=f"python {SCRIPTS_DIR}/kafka_producer.py",
        )

        consume_kafka_events = BashOperator(
            task_id="ingest_kafka_stream_to_ods",
            bash_command=f"{VENV_PYTHON} {SCRIPTS_DIR}/kafka_consumer.py",
        )

        check_raw_files() >> load_ods_seeds >> produce_kafka_events >> consume_kafka_events

    # =========================================================================
    # STAGE 2: ODS DATA QUALITY GATE
    # =========================================================================
    validate_ods = BashOperator(
        task_id="stage_2_validate_ods_quality",
        bash_command=f'''{VENV_PYTHON} -c "
import duckdb
con = duckdb.connect('{DB_PATH}', read_only=True)
ods_tables = ['patients_demographics_v2', 'cultures_ast_v3', 'antibiotic_administrations_v2']
for tbl in ods_tables:
    cnt = con.execute(f'SELECT COUNT(*) FROM {{tbl}}').fetchone()[0]
    if cnt == 0:
        raise ValueError(f'[ODS GATE FAILED] Table {{tbl}} is empty!')
    print(f'[ODS CHECK PASS] {{tbl}}: {{cnt:,}} rows loaded.')

null_patients = con.execute('SELECT COUNT(*) FROM patients_demographics_v2 WHERE patient_id IS NULL OR encounter_id IS NULL').fetchone()[0]
if null_patients > 0:
    raise ValueError(f'[ODS GATE FAILED] Found {{null_patients}} rows with NULL patient_id/encounter_id!')
con.close()
"''',
    )

    # =========================================================================
    # STAGE 3: TRANSFORM & LOAD TO DWH (Staging Views + Star Schema Marts)
    # =========================================================================
    with TaskGroup(group_id="stage_3_transform_and_dwh_load") as transform_dwh_group:

        build_staging = BashOperator(
            task_id="transform_staging_views",
            bash_command=(
                f"{DBT_BIN} run --select staging "
                f"--project-dir {DBT_PROJECT_DIR} "
                f"--profiles-dir {DBT_PROFILES_DIR} "
                f"--target-path {DBT_TARGET_PATH} "
                f"--log-path {DBT_LOG_PATH}"
            ),
        )

        build_dimensions = BashOperator(
            task_id="load_dwh_dimensions",
            bash_command=(
                f"{DBT_BIN} run --select dim_date dim_patient dim_encounter dim_specimen dim_isolate dim_antibiotic "
                f"--project-dir {DBT_PROJECT_DIR} "
                f"--profiles-dir {DBT_PROFILES_DIR} "
                f"--target-path {DBT_TARGET_PATH} "
                f"--log-path {DBT_LOG_PATH}"
            ),
        )

        build_fact = BashOperator(
            task_id="load_dwh_fact_clinical_records",
            bash_command=(
                f"{DBT_BIN} run --select fact_clinical_records "
                f"--project-dir {DBT_PROJECT_DIR} "
                f"--profiles-dir {DBT_PROFILES_DIR} "
                f"--target-path {DBT_TARGET_PATH} "
                f"--log-path {DBT_LOG_PATH}"
            ),
        )

        build_staging >> build_dimensions >> build_fact

    # =========================================================================
    # STAGE 4: DWH DATA QUALITY & REFERENTIAL INTEGRITY TESTS
    # =========================================================================
    run_dwh_tests = BashOperator(
        task_id="stage_4_dwh_schema_and_integrity_tests",
        bash_command=(
            f"{DBT_BIN} test "
            f"--project-dir {DBT_PROJECT_DIR} "
            f"--profiles-dir {DBT_PROFILES_DIR} "
            f"--target-path {DBT_TARGET_PATH} "
            f"--log-path {DBT_LOG_PATH}"
        ),
    )

    # =========================================================================
    # STAGE 5: POST-LOAD CLINICAL KPI AUDIT & SUMMARY
    # =========================================================================
    audit_dwh_kpis = BashOperator(
        task_id="stage_5_clinical_dwh_audit",
        bash_command=f'''{VENV_PYTHON} -c "
import duckdb
con = duckdb.connect('{DB_PATH}', read_only=True)
dwh_tables = ['dim_date', 'dim_patient', 'dim_encounter', 'dim_specimen', 'dim_isolate', 'dim_antibiotic', 'fact_clinical_records']
print('=== FINAL CLINICAL STAR SCHEMA AUDIT ===')
for tbl in dwh_tables:
    cnt = con.execute(f'SELECT COUNT(*) FROM {{tbl}}').fetchone()[0]
    if cnt == 0:
        raise ValueError(f'[DWH AUDIT FAILED] {{tbl}} has 0 records!')
    print(f'  -> {{tbl:<25}}: {{cnt:>10,}} rows')

breakdown = con.execute('SELECT event_type, COUNT(*) FROM fact_clinical_records GROUP BY event_type').fetchall()
for ev_type, ev_cnt in breakdown:
    print(f'     * Event Type [{{ev_type}}]: {{ev_cnt:,}} records')
con.close()
"''',
    )

    extract_ods_group >> validate_ods >> transform_dwh_group >> run_dwh_tests >> audit_dwh_kpis


antimicrobial_stewardship_etl()
