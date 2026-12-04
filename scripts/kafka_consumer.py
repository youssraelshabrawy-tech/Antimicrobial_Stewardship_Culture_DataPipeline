"""Clinical Event Kafka Consumer: ingests JSON events from Kafka into DuckDB ODS."""
import json
import os
import duckdb
from kafka import KafkaConsumer

BOOTSTRAP_SERVERS = "kafka:29092" if os.path.exists("/.dockerenv") else "localhost:9092"
DB_PATH = "/usr/local/airflow/include/clinical_dwh.duckdb" if os.path.exists("/.dockerenv") else "include/clinical_dwh.duckdb"
TOPICS = ["clinical.patients", "clinical.cultures", "clinical.prescriptions"]


def ingest_events() -> None:
    consumer = KafkaConsumer(
        *TOPICS, bootstrap_servers=BOOTSTRAP_SERVERS, group_id="clinical_ods_ingestion_group",
        auto_offset_reset="earliest", enable_auto_commit=True, consumer_timeout_ms=5000,
        value_deserializer=lambda m: json.loads(m.decode("utf-8")),
    )
    con = duckdb.connect(DB_PATH)
    con.execute("CREATE TABLE IF NOT EXISTS patients_demographics_v2 (patient_id VARCHAR, encounter_id VARCHAR, first_name VARCHAR, last_name VARCHAR, age INT, sex VARCHAR, admission_date DATE, discharge_date DATE, department_unit VARCHAR, diagnosis VARCHAR)")
    con.execute("CREATE TABLE IF NOT EXISTS cultures_ast_v3 (patient_id VARCHAR, encounter_id VARCHAR, specimen_id INT, isolate_id INT, date_of_sampling DATE, date_of_culture_result DATE, site_of_sampling VARCHAR, growth_or_no_growth VARCHAR, microorganism_name VARCHAR, antibiotic_tested VARCHAR, ast_result VARCHAR)")
    con.execute('CREATE TABLE IF NOT EXISTS antibiotic_administrations_v2 (patient_id VARCHAR, encounter_id VARCHAR, administration_date DATE, antibiotic_name VARCHAR, dose_mg VARCHAR, "interval" VARCHAR)')

    counts = {t: 0 for t in TOPICS}
    print("[CONSUMER] Listening to Kafka topics and ingesting into DuckDB ODS...")

    for msg in consumer:
        d = {k: (None if isinstance(v, str) and v.strip() == "" else v) for k, v in msg.value.items()}
        if msg.topic == "clinical.patients":
            con.execute("INSERT INTO patients_demographics_v2 VALUES (?,?,?,?,?,?,?,?,?,?)",
                        [d.get(k) for k in ["patient_id","encounter_id","first_name","last_name","age","sex","admission_date","discharge_date","department_unit","diagnosis"]])
        elif msg.topic == "clinical.cultures":
            con.execute("INSERT INTO cultures_ast_v3 VALUES (?,?,?,?,?,?,?,?,?,?,?)",
                        [d.get(k) for k in ["patient_id","encounter_id","specimen_id","isolate_id","date_of_sampling","date_of_culture_result","site_of_sampling","growth_or_no_growth","microorganism_name","antibiotic_tested","ast_result"]])
        elif msg.topic == "clinical.prescriptions":
            con.execute("INSERT INTO antibiotic_administrations_v2 VALUES (?,?,?,?,?,?)",
                        [d.get(k) for k in ["patient_id","encounter_id","administration_date","antibiotic_name","dose_mg","interval"]])
        counts[msg.topic] += 1

    con.commit()
    con.close()
    consumer.close()
    print("\n=== KAFKA CONSUMER INGESTION SUMMARY ===")
    for t, c in counts.items():
        print(f"  -> {t:<25}: {c} events ingested into DuckDB ODS")


if __name__ == "__main__":
    ingest_events()
