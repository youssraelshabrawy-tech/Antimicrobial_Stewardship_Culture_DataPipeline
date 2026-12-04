import duckdb

# الاتصال بقاعدة بيانات DuckDB
connection = duckdb.connect("include/clinical_dwh.duckdb")

print("\n=== الجداول الموجودة في قاعدة البيانات ===")
print(connection.execute("SHOW TABLES").fetchdf())

print("\n=== عينة من أيام العلاج (Days of Therapy) ===")
print(connection.execute("SELECT * FROM fct_days_of_therapy LIMIT 5").fetchdf())

print("\n=== عينة من جدول الأنتبيوجرام (Antibiogram) ===")
print(connection.execute("SELECT * FROM fct_cumulative_antibiogram LIMIT 5").fetchdf())

connection.close()